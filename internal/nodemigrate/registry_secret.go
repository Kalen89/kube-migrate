package nodemigrate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/Kalen89/kube-migrate/internal/progress"

	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func (s *State) registrySecretName() string { return "km-pull-" + s.ID }

// WithRegistrySecrets runs inside the migration lease, after cluster identity
// checks. Explicit references are never adopted, updated or removed.
func (e *Engine) WithRegistrySecrets(
	ctx context.Context, namespaces []string, loadAuth func() ([]byte, error), run func(context.Context) error,
) (result error) {
	s := e.State
	o := &s.Options
	if o.RegistryConfig == "" || (o.HelperPullSecret != "" && o.MoverPullSecret != "") || len(namespaces) == 0 {
		return run(ctx)
	}
	name := s.registrySecretName()
	if s.ID == "" || name == o.HelperPullSecret || name == o.MoverPullSecret {
		return errors.New("临时拉取 Secret 名称与指定名称冲突或缺少任务 ID")
	}
	unique := make([]string, 0, len(namespaces))
	seen := make(map[string]bool, len(namespaces))
	for _, ns := range namespaces {
		if !seen[ns] {
			seen[ns] = true
			unique = append(unique, ns)
		}
	}
	for _, ns := range unique {
		if err := e.checkRegistrySecretAccess(ctx, ns, name); err != nil {
			return err
		}
	}
	if loadAuth == nil {
		return errors.New("未加载 registry.auth，无法创建临时拉取 Secret")
	}
	data, err := loadAuth()
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return errors.New("未加载 registry.auth，无法创建临时拉取 Secret")
	}
	owned := make([]*corev1.Secret, 0, len(unique))
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		for _, secret := range owned {
			// Pin both identity and version so a replacement cannot be deleted.
			err := e.deleteRegistrySecret(cleanup, secret)
			if err != nil && !apierrors.IsNotFound(err) {
				result = errors.Join(result, registrySecretError("清理", secret.Namespace, secret.Name, err))
			}
		}
	}()
	for _, ns := range unique {
		secret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{labelKey: s.ID}},
			Type:       corev1.SecretTypeDockerConfigJson,
			Immutable:  pointer(true),
			Data:       map[string][]byte{corev1.DockerConfigJsonKey: bytes.Clone(data)},
		}
		err := e.Client.Create(ctx, secret)
		if err != nil {
			secret = &corev1.Secret{}
			// On a lost response the write may have succeeded. Recover only an
			// immutable Secret from this exact operation, including its credentials.
			lookup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
			getErr := e.Client.Get(lookup, client.ObjectKey{Namespace: ns, Name: name}, secret)
			cancel()
			if getErr != nil {
				createErr := registrySecretError("创建", ns, name, err)
				if apierrors.IsNotFound(getErr) {
					return createErr
				}
				return errors.Join(createErr, registrySecretError("读取", ns, name, getErr))
			}
		} else {
			// A successful creation identifies our own Secret even if admission
			// mutated it and validation below rejects it.
			owned = append(owned, secret)
		}
		stored, hasCredentials := secret.Data[corev1.DockerConfigJsonKey]
		if secret.Name != name || secret.Namespace != ns || secret.Labels[labelKey] != s.ID ||
			secret.Type != corev1.SecretTypeDockerConfigJson || secret.Immutable == nil || !*secret.Immutable ||
			secret.DeletionTimestamp != nil || len(secret.Data) != 1 || !hasCredentials {
			return fmt.Errorf("临时拉取 Secret %s/%s 已被占用或内容改变，拒绝覆盖", ns, name)
		}
		if !bytes.Equal(stored, data) {
			if err != nil {
				return fmt.Errorf("临时拉取 Secret %s/%s 属于当前任务但凭据内容已变化，若已轮换仓库凭据，请核对归属后手工删除该 Secret 再执行 resume", ns, name)
			}
			return fmt.Errorf("临时拉取 Secret %s/%s 创建后凭据内容改变", ns, name)
		}
		if err != nil {
			owned = append(owned, secret)
			if !apierrors.IsAlreadyExists(err) {
				return registrySecretError("创建", ns, name, err)
			}
		}
	}
	return run(ctx)
}

// Retry once if a controller only changed metadata, for example an annotation.
func (e *Engine) deleteRegistrySecret(ctx context.Context, secret *corev1.Secret) error {
	remove := func(s *corev1.Secret) error {
		return e.Client.Delete(ctx, s, client.Preconditions{UID: &s.UID, ResourceVersion: &s.ResourceVersion})
	}
	err := remove(secret)
	if !apierrors.IsConflict(err) {
		return err
	}
	var current corev1.Secret
	if getErr := e.Client.Get(ctx, client.ObjectKeyFromObject(secret), &current); getErr != nil {
		return getErr
	}
	if current.UID != secret.UID || current.Labels[labelKey] != e.State.ID ||
		current.Type != corev1.SecretTypeDockerConfigJson || current.Immutable == nil || !*current.Immutable ||
		len(current.Data) != 1 || !bytes.Equal(current.Data[corev1.DockerConfigJsonKey], secret.Data[corev1.DockerConfigJsonKey]) {
		return err
	}
	return remove(&current)
}

// WarnIfRegistrySecretRemains checks metadata only. A late resume has neither
// the original Secret UID nor a reason to load the credentials again.
func (e *Engine) WarnIfRegistrySecretRemains(ctx context.Context, ns string) {
	o := e.State.Options
	name := e.State.registrySecretName()
	if o.RegistryConfig == "" || name == o.HelperPullSecret || name == o.MoverPullSecret {
		return
	}
	var obj metav1.PartialObjectMetadata
	obj.SetGroupVersionKind(corev1.SchemeGroupVersion.WithKind("Secret"))
	err := e.Client.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &obj)
	var msg string
	if err == nil && obj.Labels[labelKey] == e.State.ID {
		msg = fmt.Sprintf("发现任务残留的临时拉取 Secret %s/%s，请核对归属后手工清理", ns, name)
	} else if err != nil && !apierrors.IsNotFound(err) {
		msg = fmt.Sprintf("无法确认临时拉取 Secret %s/%s 是否已清理，请人工核对", ns, name)
	} else {
		return
	}
	if e.Progress != nil {
		e.observe(progress.Event{Level: progress.Warn, Kind: "message", Message: msg})
	} else {
		e.logf("警告：%s", msg)
	}
}

func (e *Engine) checkRegistrySecretAccess(ctx context.Context, ns, name string) error {
	for _, check := range []struct{ verb, name string }{
		{verb: "create"},
		{verb: "get", name: name},
		{verb: "delete", name: name},
	} {
		review := &authorizationv1.SelfSubjectAccessReview{Spec: authorizationv1.SelfSubjectAccessReviewSpec{
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace: ns, Verb: check.verb, Resource: "secrets", Name: check.name,
			},
		}}
		if err := e.Client.Create(ctx, review); err != nil {
			return registrySecretError("预检 "+check.verb+" 权限", ns, name, err)
		}
		if !review.Status.Allowed || review.Status.Denied {
			return fmt.Errorf("临时拉取 Secret %s/%s 缺少 %s 权限", ns, name, check.verb)
		}
	}
	return nil
}

func registrySecretError(operation, ns, name string, err error) error {
	var networkError net.Error
	category := "未知错误"
	switch {
	case apierrors.IsForbidden(err):
		category = "权限被拒绝"
	case apierrors.IsUnauthorized(err):
		category = "身份认证失败"
	case errors.Is(err, context.DeadlineExceeded), apierrors.IsTimeout(err), apierrors.IsServerTimeout(err):
		category = "请求超时"
	case errors.Is(err, context.Canceled):
		category = "请求已取消"
	case apierrors.IsAlreadyExists(err):
		category = "对象已存在"
	case apierrors.IsConflict(err):
		category = "对象冲突"
	case apierrors.IsInternalError(err):
		category = "服务端内部错误"
	case errors.As(err, &networkError):
		category = "网络错误"
	}
	return fmt.Errorf("%s临时拉取 Secret %s/%s 失败（%s）", operation, ns, name, category)
}
