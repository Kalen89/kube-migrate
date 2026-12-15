// Package kubeclient builds Kubernetes clients for migration commands.
package kubeclient

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

// Prefer the operator's existing credentials over the node's admin config.
// A multi-file KUBECONFIG must not silently select only part of a merged context.
func DetectKubeconfig(env string, candidates ...string) (string, error) {
	var paths []string
	for _, path := range filepath.SplitList(env) {
		if path != "" {
			paths = append(paths, path)
		}
	}
	if len(paths) > 1 {
		return "", fmt.Errorf("KUBECONFIG 含多个文件，请通过 --kubeconfig 显式指定一个完整配置文件")
	}
	if len(paths) == 1 {
		return paths[0], nil
	}
	for _, path := range candidates {
		if path == "" {
			continue
		}
		info, err := os.Stat(path)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return "", err
		}
		if !info.Mode().IsRegular() {
			return "", fmt.Errorf("kubeconfig 不是普通文件: %s", path)
		}
		return path, nil
	}
	return "", fmt.Errorf("未找到 kubeconfig，请通过 --kubeconfig 指定配置文件")
}

// ResolveKubeconfig returns the absolute path of the explicit or detected file.
func ResolveKubeconfig(path string) (string, error) {
	if path == "" {
		var err error
		path, err = DetectKubeconfig(os.Getenv("KUBECONFIG"), clientcmd.RecommendedHomeFile,
			"/etc/kubernetes/admin.conf", "/etc/rancher/k3s/k3s.yaml")
		if err != nil {
			return "", err
		}
	}
	return filepath.Abs(path)
}

func RESTConfig(o nodemigrate.Options) (*rest.Config, error) {
	loading := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(&clientcmd.ClientConfigLoadingRules{ExplicitPath: o.Kubeconfig}, &clientcmd.ConfigOverrides{CurrentContext: o.Context})
	restConfig, err := loading.ClientConfig()
	if err != nil {
		return nil, err
	}
	restConfig.Timeout = 30 * time.Second
	return restConfig, nil
}

func PodLogStream(config *rest.Config) nodemigrate.PodLogStream {
	logConfig := rest.CopyConfig(config)
	logConfig.Timeout = 0
	clientset, err := kubernetes.NewForConfig(logConfig)
	if err != nil {
		return nil
	}
	return func(ctx context.Context, namespace, podName, container string, since *metav1.Time) (io.ReadCloser, error) {
		return clientset.CoreV1().Pods(namespace).GetLogs(podName, &corev1.PodLogOptions{
			Container: container, Follow: true, Timestamps: true, SinceTime: since,
		}).Stream(ctx)
	}
}
