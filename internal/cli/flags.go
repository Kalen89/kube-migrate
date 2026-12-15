package cli

import (
	"fmt"
	"path/filepath"
	"time"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/spf13/cobra"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/Kalen89/kube-migrate/internal/config"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

// ApplyPlanConfig reads a strict plan configuration while preserving explicit CLI flags.
func ApplyPlanConfig(cmd *cobra.Command, o *nodemigrate.Options, path string) error {
	if path == "" {
		return ApplyImageConfig(cmd, o, config.Plan{}, path)
	}
	cfg, err := config.Read(path)
	if err != nil {
		return err
	}
	o.Nodes = cfg.Nodes
	for _, field := range []struct {
		flag  string
		dst   *string
		value string
	}{
		{"reserve-cpu", &o.ReserveCPU, cfg.Reserve.CPU},
		{"reserve-memory", &o.ReserveMemory, cfg.Reserve.Memory},
	} {
		if cmd.Flags().Changed(field.flag) || field.value == "" {
			continue
		}
		*field.dst = field.value
	}
	o.HelperResources = cfg.Helper.Resources.DeepCopy()
	o.SourceResources = cfg.Mover.SourceResources.DeepCopy()
	o.TargetResources = cfg.Mover.TargetResources.DeepCopy()
	if cfg.Namespaces != nil && !cmd.Flags().Changed("namespace") {
		o.Namespaces = cfg.Namespaces
	}
	if flag := cmd.Flags().Lookup("exclude-namespace"); cfg.ExcludeNamespaces != nil && flag != nil && !flag.Changed {
		o.ExcludeNamespaces = cfg.ExcludeNamespaces
	}
	if cfg.Pod != nil {
		if cmd.Flags().Lookup("pod") == nil {
			return fmt.Errorf("pod 配置仅用于 pod plan")
		}
		if *cfg.Pod == "" {
			return fmt.Errorf("pod 不能为空")
		}
		if !cmd.Flags().Changed("pod") {
			o.Pod = *cfg.Pod
		}
	}
	if pods := cfg.Reserve.Pods; pods != nil && !cmd.Flags().Changed("reserve-pods") {
		o.ReservePods = *pods
	}
	if !cmd.Flags().Changed("rsync-compress") {
		o.RsyncCompress = cfg.RsyncCompress
	}
	if cfg.RsyncBandwidthLimit != nil && !cmd.Flags().Changed("rsync-bandwidth-limit") {
		o.RsyncBandwidthLimit = *cfg.RsyncBandwidthLimit
	}
	if cfg.VerificationMode != nil && !cmd.Flags().Changed("verification-mode") {
		o.VerificationMode = *cfg.VerificationMode
	}
	if cfg.Precopy.Enabled != nil && !cmd.Flags().Changed("precopy") {
		o.Precopy = *cfg.Precopy.Enabled
	}
	if cfg.Precopy.Rounds != nil && !cmd.Flags().Changed("precopy-rounds") {
		o.PrecopyRounds = *cfg.Precopy.Rounds
	}
	if cfg.Precopy.Threshold != "" && !cmd.Flags().Changed("precopy-threshold") {
		o.PrecopyThreshold, err = time.ParseDuration(cfg.Precopy.Threshold)
		if err != nil {
			return fmt.Errorf("precopy.threshold 无效: %w", err)
		}
	}
	if cfg.Precopy.MinBytes != "" && !cmd.Flags().Changed("precopy-min-bytes") {
		q, err := resource.ParseQuantity(cfg.Precopy.MinBytes)
		if err != nil || q.Sign() < 0 {
			return fmt.Errorf("precopy.minBytes 无效: %q", cfg.Precopy.MinBytes)
		}
		o.PrecopyMinBytes = q.Value()
	}
	if cfg.Precopy.MinFiles != nil && !cmd.Flags().Changed("precopy-min-files") {
		o.PrecopyMinFiles = *cfg.Precopy.MinFiles
	}
	o.HealthChecks = cfg.HealthChecks
	return ApplyImageConfig(cmd, o, cfg, path)
}

// ApplyImageConfig resolves both tool images and their namespace-local references.
// StorageClass plans share these settings but have different workload selectors.
func ApplyImageConfig(cmd *cobra.Command, o *nodemigrate.Options, cfg config.Plan, path string) error {
	flags := cmd.Flags()
	reg := cfg.Registry
	o.HelperPullSecret, o.MoverPullSecret = cfg.Helper.PullSecret, cfg.Mover.PullSecret
	o.RegistryConfig = ""
	if flags.Changed("registry") {
		reg.Repository, _ = flags.GetString("registry")
		if reg.Repository == "" {
			return fmt.Errorf("--registry 不能为空")
		}
	}
	for _, img := range []struct {
		flag, source, configured string
		dst                      *string
	}{
		{"helper-image", toolassets.DefaultHelperImage, cfg.Helper.Image, &o.HelperImage},
		{"mover-image", toolassets.DefaultMoverImage, cfg.Mover.Image, &o.MoverImage},
	} {
		explicit := flags.Changed(img.flag)
		if !explicit && img.configured != "" {
			*img.dst = img.configured
		}
		if reg.Repository != "" {
			// Always validate the registry, even if both images are overridden.
			ref, err := toolassets.RegistryTag(reg.Repository, img.source)
			if err != nil {
				return err
			}
			if !explicit {
				if !flags.Changed("registry") && *img.dst != "" && *img.dst != img.source && *img.dst != ref.String() {
					return fmt.Errorf("registry.repository 与自定义 %s 冲突，请只选择一种镜像配置", img.flag)
				}
				*img.dst = ref.String()
			}
		}
		if *img.dst != "" {
			if _, err := name.ParseReference(*img.dst, name.WeakValidation); err != nil {
				return fmt.Errorf("--%s 无效，请使用不含协议或凭据的镜像引用", img.flag)
			}
		}
	}
	o.RegistryRepository = reg.Repository
	if reg.Auth == nil || (o.HelperPullSecret != "" && o.MoverPullSecret != "") {
		return nil
	}
	if _, err := cfg.Registry.CheckTargets(*o); err != nil {
		return err
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	o.RegistryConfig = abs
	return nil
}
