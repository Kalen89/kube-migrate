// Package config defines the shared migration file, defaults and validation.
package config

import (
	"fmt"
	"os"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"

	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

type serviceConfig struct {
	Image      string                       `json:"image"`
	PullSecret string                       `json:"pullSecret"`
	Resources  *corev1.ResourceRequirements `json:"resources,omitempty"`
}

type moverConfig struct {
	Image           string                       `json:"image"`
	PullSecret      string                       `json:"pullSecret"`
	SourceResources *corev1.ResourceRequirements `json:"sourceResources,omitempty"`
	TargetResources *corev1.ResourceRequirements `json:"targetResources,omitempty"`
}

type reserveConfig struct {
	CPU    string `json:"cpu,omitempty"`
	Memory string `json:"memory,omitempty"`
	Pods   *int64 `json:"pods,omitempty"`
}

type precopyConfig struct {
	Enabled   *bool  `json:"enabled"`
	Rounds    *int   `json:"rounds"`
	Threshold string `json:"threshold"`
	MinBytes  string `json:"minBytes,omitempty"`
	MinFiles  *int64 `json:"minFiles,omitempty"`
}

// RegistryAuth selects the executor's Docker login or inline credentials.
type RegistryAuth struct {
	DockerConfig bool   `json:"dockerConfig,omitempty"`
	Username     string `json:"username,omitempty"`
	Password     string `json:"password,omitempty"`
}

type Registry struct {
	InsecureSkipVerify bool          `json:"insecureSkipVerify"`
	Repository         string        `json:"repository"`
	Auth               *RegistryAuth `json:"auth"`
}

type Plan struct {
	Registry            Registry                  `json:"registry"`
	Namespaces          []string                  `json:"namespaces"`
	ExcludeNamespaces   []string                  `json:"excludeNamespaces"`
	Pod                 *string                   `json:"pod,omitempty"`
	Nodes               nodemigrate.Nodes         `json:"nodes"`
	HealthChecks        []nodemigrate.HealthCheck `json:"healthChecks"`
	Helper              serviceConfig             `json:"helper"`
	Mover               moverConfig               `json:"mover,omitempty"`
	Reserve             reserveConfig             `json:"reserve"`
	RsyncCompress       bool                      `json:"rsyncCompress"`
	RsyncBandwidthLimit *int64                    `json:"rsyncBandwidthLimit"`
	VerificationMode    *string                   `json:"verificationMode"`
	Precopy             precopyConfig             `json:"precopy"`
}

// Defaults returns a fresh plan configuration for each invocation.
func Defaults() Plan {
	reservePods := int64(2)
	onlineBandwidthKiB := int64(256 * 1024)
	enabled, rounds := true, 1
	precopyMinFiles := nodemigrate.DefaultPrecopyMinFiles
	verificationMode := "auto"
	resources := nodemigrate.DefaultServiceResources()
	targetResources := nodemigrate.DefaultTargetResources()
	return Plan{
		Namespaces: []string{}, ExcludeNamespaces: []string{"kube-system"},
		Helper:              serviceConfig{Image: toolassets.DefaultHelperImage, Resources: resources.DeepCopy()},
		Mover:               moverConfig{Image: toolassets.DefaultMoverImage, SourceResources: resources.DeepCopy(), TargetResources: targetResources.DeepCopy()},
		Reserve:             reserveConfig{CPU: "200m", Memory: "256Mi", Pods: &reservePods},
		RsyncBandwidthLimit: &onlineBandwidthKiB,
		VerificationMode:    &verificationMode,
		Precopy: precopyConfig{
			Enabled: &enabled, Rounds: &rounds, Threshold: "0s",
			MinBytes: "2Gi", MinFiles: &precopyMinFiles,
		},
		HealthChecks: []nodemigrate.HealthCheck{},
	}
}

// Read loads the same strict configuration for planning and image publication.
func Read(path string) (cfg Plan, err error) {
	info, err := os.Stat(path)
	if err != nil {
		return cfg, err
	}
	if !info.Mode().IsRegular() || info.Size() > 1<<20 {
		return cfg, fmt.Errorf("配置必须是不超过 1 MiB 的普通 YAML/JSON 文件")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return cfg, err
	}
	if err := yaml.UnmarshalStrict(data, &cfg); err != nil {
		return cfg, fmt.Errorf("迁移配置无效: %w", err)
	}
	if a := cfg.Registry.Auth; a != nil {
		switch {
		case a.DockerConfig && (a.Username != "" || a.Password != ""):
			return Plan{}, fmt.Errorf("registry.auth.dockerConfig 不能与 username 或 password 同时使用")
		case !a.DockerConfig && (strings.TrimSpace(a.Username) == "" || strings.ContainsAny(a.Username, ":\r\n") || !validPassword(a.Password)):
			return Plan{}, fmt.Errorf("registry.auth 需要有效的 username 和非空单行 password（最多 64 KiB），或设置 dockerConfig: true")
		}
	}
	if err := nodemigrate.ValidatePullSecretNames(cfg.Helper.PullSecret, cfg.Mover.PullSecret); err != nil {
		return Plan{}, err
	}
	if cfg.Pod == nil {
		var fields map[string]any
		if err := yaml.Unmarshal(data, &fields); err != nil {
			return cfg, fmt.Errorf("迁移配置无效: %w", err)
		}
		for field := range fields {
			if strings.EqualFold(field, "pod") {
				return cfg, fmt.Errorf("pod 不能为空")
			}
		}
	}
	return cfg, nil
}
