package nodemigrate

import (
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// DefaultServiceResources returns independent defaults for each migration service.
func DefaultServiceResources() corev1.ResourceRequirements {
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("512Mi")},
	}
}

// rsync 容器在高速写盘时不仅占用文件清单与差分缓冲，还会把未刷盘页缓存与内核 slab
// 计入 cgroup 内存；512Mi/1Gi 在大卷高写入下实测会 OOM，单独给 2Gi 默认上限。
func DefaultTargetResources() corev1.ResourceRequirements {
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("256Mi")},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("2Gi")},
	}
}

// Merge individual quantities so a partial override retains the other defaults.
func serviceResources(configured *corev1.ResourceRequirements, base corev1.ResourceRequirements) corev1.ResourceRequirements {
	result := *base.DeepCopy()
	if configured != nil {
		for key, value := range configured.Requests {
			result.Requests[key] = value.DeepCopy()
		}
		for key, value := range configured.Limits {
			result.Limits[key] = value.DeepCopy()
		}
	}
	return result
}

func serviceResourceFor(name string, configured *corev1.ResourceRequirements) corev1.ResourceRequirements {
	if name == "target" {
		return serviceResources(configured, DefaultTargetResources())
	}
	return serviceResources(configured, DefaultServiceResources())
}

func normalizeServiceResources(o *Options) {
	helper, source, target := serviceResourceFor("helper", o.HelperResources), serviceResourceFor("source", o.SourceResources), serviceResourceFor("target", o.TargetResources)
	o.HelperResources, o.SourceResources, o.TargetResources = &helper, &source, &target
}

func validateServiceResources(o Options) error {
	for name, configured := range map[string]*corev1.ResourceRequirements{"helper": o.HelperResources, "source": o.SourceResources, "target": o.TargetResources} {
		r := serviceResourceFor(name, configured)
		path := map[string]string{"helper": "helper.resources", "source": "mover.sourceResources", "target": "mover.targetResources"}[name]
		if configured != nil && len(configured.Claims) != 0 {
			return fmt.Errorf("%s 不支持资源 claims", path)
		}
		for kind, values := range map[string]corev1.ResourceList{"requests": r.Requests, "limits": r.Limits} {
			for key, value := range values {
				if key != corev1.ResourceCPU && key != corev1.ResourceMemory {
					return fmt.Errorf("%s.%s 仅支持 cpu 和 memory", path, kind)
				}
				if value.Sign() <= 0 {
					return fmt.Errorf("%s.%s.%s 必须为正数", path, kind, key)
				}
			}
		}
		for key, request := range r.Requests {
			if request.Cmp(r.Limits[key]) > 0 {
				return fmt.Errorf("%s.requests.%s 不能超过 limits", path, key)
			}
		}
	}
	return nil
}
