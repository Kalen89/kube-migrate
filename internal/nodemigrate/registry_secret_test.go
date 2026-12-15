package nodemigrate

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	authorizationv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestRegistrySecretsPerNamespace(t *testing.T) {
	for _, tc := range []struct {
		name, helper, mover string
		auth                bool
		created             int
		namespaces          []string
	}{
		{"anonymous", "", "", false, 0, []string{"app"}},
		{"both existing", "h", "m", true, 0, []string{"app"}},
		{"no namespaces", "", "", true, 0, nil},
		{"existing helper", "h", "", true, 2, []string{"app", "app", "db"}},
		{"existing mover", "", "m", true, 2, []string{"app", "app", "db"}},
		{"shared", "", "", true, 2, []string{"app", "app", "db"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			data := []byte(`{"auths":{"reg.test":{"auth":"dTpw"}}}`)
			o := Options{RegistryRepository: "reg.test/project", HelperPullSecret: tc.helper, MoverPullSecret: tc.mover}
			if tc.auth {
				o.RegistryConfig = "migration.yaml"
			}
			var checks []authorizationv1.ResourceAttributes
			c := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if review, ok := obj.(*authorizationv1.SelfSubjectAccessReview); ok {
						checks = append(checks, *review.Spec.ResourceAttributes)
						review.Status.Allowed = true
						return nil
					}
					require.Len(t, checks, 6, "all namespaces must be checked before creating Secrets")
					return c.Create(ctx, obj, opts...)
				},
			}).Build()
			e := &Engine{Client: c, State: &State{ID: "abc123", Options: o}}
			ctxRun, cancel := context.WithCancel(ctx)
			defer cancel()
			stop := errors.New("stop")
			var loads int
			loadAuth := func() ([]byte, error) {
				loads++
				return data, nil
			}
			err := e.WithRegistrySecrets(ctxRun, tc.namespaces, loadAuth, func(ctxRun context.Context) error {
				var secrets corev1.SecretList
				require.NoError(t, e.Client.List(ctxRun, &secrets))
				require.Len(t, secrets.Items, tc.created)
				for _, s := range secrets.Items {
					require.Equal(t, "km-pull-abc123", s.Name)
					require.Equal(t, corev1.SecretTypeDockerConfigJson, s.Type)
					require.Equal(t, data, s.Data[corev1.DockerConfigJsonKey])
					require.True(t, *s.Immutable)
				}
				for _, name := range []string{tc.helper, tc.mover} {
					refs, err := e.PullSecrets(ctxRun, "app", &corev1.PodSpec{ImagePullSecrets: []corev1.LocalObjectReference{{Name: "business"}}}, name)
					require.NoError(t, err)
					if !tc.auth {
						require.Empty(t, refs)
						continue
					}
					if name == "" {
						name = "km-pull-abc123"
					}
					require.Equal(t, []corev1.LocalObjectReference{{Name: name}}, refs)
				}
				cancel()
				return stop
			})
			require.ErrorIs(t, err, stop)
			if tc.created == 0 {
				require.Zero(t, loads)
				require.Empty(t, checks)
			} else {
				require.Equal(t, 1, loads)
				require.Equal(t, []authorizationv1.ResourceAttributes{
					{Namespace: "app", Verb: "create", Resource: "secrets"},
					{Namespace: "app", Verb: "get", Resource: "secrets", Name: "km-pull-abc123"},
					{Namespace: "app", Verb: "delete", Resource: "secrets", Name: "km-pull-abc123"},
					{Namespace: "db", Verb: "create", Resource: "secrets"},
					{Namespace: "db", Verb: "get", Resource: "secrets", Name: "km-pull-abc123"},
					{Namespace: "db", Verb: "delete", Resource: "secrets", Name: "km-pull-abc123"},
				}, checks)
			}
			var secrets corev1.SecretList
			require.NoError(t, e.Client.List(ctx, &secrets))
			require.Empty(t, secrets.Items)
		})
	}
}

func TestRegistrySecretConflictAndLostResponse(t *testing.T) {
	ctx := t.Context()
	foreign := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "km-pull-a1", Namespace: "other", UID: "foreign"}}
	c := fake.NewClientBuilder().WithObjects(foreign).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if review, ok := obj.(*authorizationv1.SelfSubjectAccessReview); ok {
				review.Status.Allowed = true
				return nil
			}
			if err := c.Create(ctx, obj, opts...); err != nil {
				return err
			}
			if obj.GetNamespace() == "timeout" {
				return context.DeadlineExceeded
			}
			return nil
		},
	}).Build()
	e := &Engine{Client: c, State: &State{ID: "a1", Options: Options{RegistryConfig: "migration.yaml"}}}
	load := func() ([]byte, error) { return []byte(`{"auths":{}}`), nil }
	for _, ns := range []string{"other", "timeout"} {
		err := e.WithRegistrySecrets(ctx, []string{"app", ns}, load, func(context.Context) error {
			t.Fatal("unexpected migration")
			return nil
		})
		if ns == "other" {
			require.ErrorContains(t, err, "拒绝覆盖")
			require.NotContains(t, err.Error(), "轮换")
		} else {
			require.ErrorContains(t, err, "请求超时")
		}
		var secrets corev1.SecretList
		require.NoError(t, c.List(ctx, &secrets))
		require.Len(t, secrets.Items, 1)
		require.Equal(t, foreign.UID, secrets.Items[0].UID)
	}
}

func TestRegistrySecretDeleteDeniedBeforeAnyCreate(t *testing.T) {
	c := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Create: func(_ context.Context, _ client.WithWatch, obj client.Object, _ ...client.CreateOption) error {
			review, ok := obj.(*authorizationv1.SelfSubjectAccessReview)
			require.True(t, ok, "must not create a Secret when any namespace denies cleanup")
			a := review.Spec.ResourceAttributes
			review.Status.Allowed = a.Namespace != "db" || a.Verb != "delete"
			review.Status.Reason = "private-authz-text"
			return nil
		},
	}).Build()
	e := &Engine{Client: c, State: &State{ID: "a1", Options: Options{RegistryConfig: "migration.yaml"}}}
	err := e.WithRegistrySecrets(t.Context(), []string{"app", "db"}, func() ([]byte, error) {
		t.Fatal("credentials must stay unopened when preflight fails")
		return nil, nil
	}, func(context.Context) error {
		t.Fatal("unexpected migration")
		return nil
	})
	require.ErrorContains(t, err, "db/km-pull-a1 缺少 delete 权限")
	require.NotContains(t, err.Error(), "private-authz-text")
}

func TestRegistrySecretRotationRequiresOwnershipAndExactDataKey(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*corev1.Secret)
		hint string
	}{
		{name: "rotated", edit: func(*corev1.Secret) {}, hint: "手工删除该 Secret 再执行 resume"},
		{name: "foreign", edit: func(s *corev1.Secret) { s.Labels[labelKey] = "other" }, hint: "拒绝覆盖"},
		{name: "mutable", edit: func(s *corev1.Secret) { s.Immutable = pointer(false) }, hint: "拒绝覆盖"},
		{name: "wrong type", edit: func(s *corev1.Secret) { s.Type = corev1.SecretTypeOpaque }, hint: "拒绝覆盖"},
		{name: "wrong key", edit: func(s *corev1.Secret) { s.Data = map[string][]byte{"foreign": []byte("private-value")} }, hint: "拒绝覆盖"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			secret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: "app", Name: "km-pull-a1", Labels: map[string]string{labelKey: "a1"}},
				Type:       corev1.SecretTypeDockerConfigJson, Immutable: pointer(true),
				Data: map[string][]byte{corev1.DockerConfigJsonKey: []byte(`{"auths":{"old":{}}}`)},
			}
			tc.edit(secret)
			c := fake.NewClientBuilder().WithObjects(secret).WithInterceptorFuncs(interceptor.Funcs{Create: allowSecretReview}).Build()
			e := &Engine{Client: c, State: &State{ID: "a1", Options: Options{RegistryConfig: "migration.yaml"}}}
			load := func() ([]byte, error) { return []byte(`{"auths":{"new":{}}}`), nil }
			err := e.WithRegistrySecrets(t.Context(), []string{"app"}, load, func(context.Context) error {
				t.Fatal("unexpected migration")
				return nil
			})
			require.ErrorContains(t, err, tc.hint)
			var got corev1.Secret
			require.NoError(t, c.Get(t.Context(), client.ObjectKeyFromObject(secret), &got))
			require.Equal(t, secret.Data, got.Data)
		})
	}
}

func TestRegistrySecretErrorsDoNotExposeAPIText(t *testing.T) {
	const private = "webhook-reflected-credential"
	for _, tc := range []struct {
		name                string
		create, get, delete error
		want                string
	}{
		{name: "unknown create", create: errors.New(private), want: "创建临时拉取 Secret app/km-pull-a1 失败（未知错误）"},
		{name: "lookup forbidden", create: context.Canceled, get: apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, "km-pull-a1", errors.New(private)), want: "读取临时拉取 Secret app/km-pull-a1 失败（权限被拒绝）"},
		{name: "network cleanup", delete: &net.DNSError{Err: private}, want: "清理临时拉取 Secret app/km-pull-a1 失败（网络错误）"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
					if _, ok := obj.(*corev1.Secret); ok && tc.create != nil {
						return tc.create
					}
					return allowSecretReview(ctx, c, obj, opts...)
				},
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if tc.get != nil {
						return tc.get
					}
					return c.Get(ctx, key, obj, opts...)
				},
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if tc.delete != nil {
						return tc.delete
					}
					return c.Delete(ctx, obj, opts...)
				},
			}).Build()
			e := &Engine{Client: c, State: &State{ID: "a1", Options: Options{RegistryConfig: "migration.yaml"}}}
			load := func() ([]byte, error) { return []byte(`{"auths":{}}`), nil }
			err := e.WithRegistrySecrets(t.Context(), []string{"app"}, load, func(context.Context) error { return nil })
			require.ErrorContains(t, err, tc.want)
			require.NotContains(t, err.Error(), private)
			require.NotContains(t, err.Error(), "()")
		})
	}
}

func allowSecretReview(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
	if review, ok := obj.(*authorizationv1.SelfSubjectAccessReview); ok {
		review.Status.Allowed = true
		return nil
	}
	return c.Create(ctx, obj, opts...)
}

func TestRegistrySecretCleanupConflict(t *testing.T) {
	for _, changedOwner := range []bool{false, true} {
		c := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{Create: allowSecretReview}).Build()
		e := &Engine{Client: c, State: &State{ID: "a1", Options: Options{RegistryConfig: "migration.yaml"}}}
		ctx := t.Context()
		key := client.ObjectKey{Namespace: "app", Name: "km-pull-a1"}
		load := func() ([]byte, error) { return []byte(`{"auths":{}}`), nil }
		err := e.WithRegistrySecrets(ctx, []string{"app"}, load, func(ctx context.Context) error {
			var owned corev1.Secret
			require.NoError(t, c.Get(ctx, key, &owned))
			owned.Annotations = map[string]string{"example": "metadata only"}
			if changedOwner {
				owned.Labels[labelKey] = "another-task"
			}
			return c.Update(ctx, &owned)
		})
		var after corev1.Secret
		getErr := c.Get(ctx, key, &after)
		if changedOwner {
			require.ErrorContains(t, err, "对象冲突")
			require.NoError(t, getErr)
			require.Equal(t, "another-task", after.Labels[labelKey])
		} else {
			require.NoError(t, err)
			require.True(t, apierrors.IsNotFound(getErr))
		}
	}
}
