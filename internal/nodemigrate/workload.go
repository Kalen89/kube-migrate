package nodemigrate

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
)

const healthRequestTimeout = 15 * time.Second

// RegistrySecrets resolves a reference for one tool image, independently of
// the business workload and the other tool image.
func (s *State) RegistrySecrets(name string) []corev1.LocalObjectReference {
	if name == "" && s.Options.RegistryConfig != "" {
		name = s.registrySecretName()
	}
	if name == "" {
		return nil
	}
	return []corev1.LocalObjectReference{{Name: name}}
}

func (e *Engine) PullSecrets(ctx context.Context, namespace string, spec *corev1.PodSpec, name string) ([]corev1.LocalObjectReference, error) {
	if secrets := e.State.RegistrySecrets(name); len(secrets) > 0 || e.State.Options.RegistryRepository != "" {
		return secrets, nil
	}
	return e.workloadPullSecrets(ctx, namespace, spec)
}

func (e *Engine) workloadPullSecrets(ctx context.Context, namespace string, spec *corev1.PodSpec) ([]corev1.LocalObjectReference, error) {
	secrets := append([]corev1.LocalObjectReference(nil), spec.ImagePullSecrets...)
	if len(secrets) == 0 {
		name := spec.ServiceAccountName
		if name == "" {
			name = "default"
		}
		var account corev1.ServiceAccount
		if err := e.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &account); err != nil {
			return nil, err
		}
		secrets = append(secrets, account.ImagePullSecrets...)
	}
	return secrets, nil
}
