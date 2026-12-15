package nodemigrate

import (
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
)

// ValidateOptions checks the persisted execution contract without touching a cluster.
func ValidateOptions(o Options) error {
	return validateOptions(o, false)
}

// ValidatePlanOptions allows single-Pod plans to resolve the source from Kubernetes.
func ValidatePlanOptions(o Options) error {
	return validateOptions(o, true)
}

func validateOptions(o Options, planning bool) error {
	allowMissingSource := planning && o.Pod != ""
	if o.Target == "" || o.Source == o.Target || (o.Source == "" && !allowMissingSource) {
		return errors.New("必须指定两个不同的 --source / --target 节点")
	}
	if o.StatePath == "" || o.Kubeconfig == "" || o.WaitTimeout <= 0 || o.CopyTimeout <= 0 {
		return errors.New("状态文件、kubeconfig 和正数超时为必填项")
	}
	if err := o.Nodes.validate(); err != nil {
		return err
	}
	if err := ValidateMoverImage(o.MoverImage); err != nil {
		return err
	}
	if err := ValidatePullSecretNames(o.HelperPullSecret, o.MoverPullSecret); err != nil {
		return err
	}
	// 计划期允许 auto/空值；持久化前必须归档为 fast 或 strict。
	if !oneOf(o.VerificationMode, "", "auto", "fast", "strict") {
		return errors.New("--verification-mode 必须为 auto、fast 或 strict")
	}
	if o.Pod != "" {
		if len(o.Namespaces) != 1 {
			return errors.New("--pod 要求逐实例迁移且只指定一个 --namespace")
		}
		if len(validation.IsDNS1123Subdomain(o.Pod)) != 0 {
			return errors.New("--pod 必须是有效的 Pod 名称")
		}
	}
	seen := map[string]bool{}
	for _, ns := range o.Namespaces {
		if len(validation.IsDNS1123Label(ns)) != 0 || seen[ns] {
			return errors.New("namespace 必须唯一且有效")
		}
		seen[ns] = true
	}
	for _, ns := range o.ExcludeNamespaces {
		if len(validation.IsDNS1123Label(ns)) != 0 {
			return errors.New("exclude namespace 必须有效")
		}
	}
	if o.RsyncBandwidthLimit < 0 || o.RsyncBandwidthLimit > 1<<30 {
		return errors.New("--rsync-bandwidth-limit 必须在 0 到 1073741824 KiB/s 之间，0 表示不限速")
	}
	if o.PrecopyMinBytes < 0 || o.PrecopyMinFiles < 0 {
		return errors.New("--precopy-min-bytes 和 --precopy-min-files 不能为负数")
	}
	if err := ValidatePrecopyOptions(o); err != nil {
		return err
	}
	if err := validateServiceResources(o); err != nil {
		return err
	}
	if _, err := capacityReserve(o); err != nil {
		return err
	}
	if err := validateHealthChecks(o.HealthChecks); err != nil {
		return err
	}
	return nil
}

// ValidatePullSecretNames checks explicit helper and mover Secret references.
func ValidatePullSecretNames(helper, mover string) error {
	if helper != "" && len(validation.IsDNS1123Subdomain(helper)) != 0 {
		return errors.New("helper.pullSecret 必须是有效的 Secret 名称")
	}
	if mover != "" && len(validation.IsDNS1123Subdomain(mover)) != 0 {
		return errors.New("mover.pullSecret 必须是有效的 Secret 名称")
	}
	return nil
}

func (n Nodes) validate() error {
	valid := func(path string) bool {
		return filepath.IsAbs(path) && filepath.Clean(path) == path && path != "/" && !strings.ContainsAny(path, "\x00\r\n")
	}
	if n.HostPath != "" && !valid(n.HostPath) {
		return errors.New("nodes.hostPath 须为规范的绝对目录，禁止挂载根目录")
	}
	for name, cfg := range n.Overrides {
		if len(validation.IsDNS1123Subdomain(name)) != 0 || !valid(cfg.HostPath) {
			return fmt.Errorf("nodes.overrides[%s] 节点名或 hostPath 无效", name)
		}
	}
	return nil
}

func (n Nodes) root(name string) string {
	if cfg, ok := n.Overrides[name]; ok {
		return cfg.HostPath
	}
	return n.HostPath
}

// HasPendingVolumes reports whether any volume has yet to complete migration.
func HasPendingVolumes(s *State) bool {
	for _, w := range s.Workloads {
		for _, v := range workloadVolumes(w) {
			if v.Phase != phaseStarted {
				return true
			}
		}
	}
	return false
}

// ValidatePrecopyOptions checks the round budget and convergence threshold.
func ValidatePrecopyOptions(o Options) error {
	if o.Precopy && (o.PrecopyRounds < 1 || o.PrecopyRounds > 20 || o.PrecopyThreshold < 0 || o.PrecopyThreshold > time.Hour) {
		return errors.New("开启 --precopy 时，--precopy-rounds 必须为 1～20，--precopy-threshold 必须为 0～1h；0 表示按成功轮数完成")
	}
	return nil
}
