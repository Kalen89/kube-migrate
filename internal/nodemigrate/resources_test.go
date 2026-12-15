package nodemigrate

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestServiceResourcesValidateAndInheritDefaults(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured corev1.ResourceRequirements
		valid      bool
	}{
		{"partial", corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")}}, true},
		{"zero", corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("0")}}, false},
		{"negative", corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("-1Mi")}}, false},
		{"request-over-limit", corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("3Gi")}}, false},
		{"unsupported", corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceEphemeralStorage: resource.MustParse("1Gi")}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := testState().Options
			o.TargetResources = &tc.configured
			err := ValidateOptions(o)
			if !tc.valid {
				require.ErrorContains(t, err, "mover.targetResources")
				return
			}
			require.NoError(t, err)
			actual := serviceResourceFor("target", o.TargetResources)
			require.Equal(t, "250m", actual.Requests.Cpu().String())
			require.Equal(t, "256Mi", actual.Requests.Memory().String())
			require.Equal(t, "2Gi", actual.Limits.Memory().String())
			actual.Requests[corev1.ResourceCPU] = resource.MustParse("500m")
			require.Equal(t, "250m", tc.configured.Requests.Cpu().String())
		})
	}
}

func TestConfiguredResourcesReachBindingPodAndMoverValues(t *testing.T) {
	e, w, _ := fixture(t)
	e.State.Options.StatePath = filepath.Join(t.TempDir(), "state.json")
	e.State.Options.HelperResources = &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")}}
	e.State.Options.SourceResources = &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}}
	e.State.Options.TargetResources = &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Gi")}}
	helper, err := e.bindingHelper(t.Context(), w)
	require.NoError(t, err)
	require.Equal(t, w.Namespace, helper.Namespace)
	require.Equal(t, "250m", helper.Spec.Containers[0].Resources.Requests.Cpu().String())
	require.Equal(t, "128Mi", helper.Spec.Containers[0].Resources.Requests.Memory().String())
	e.State.Options.MoverImage = "example.com/mover:v1"
	attempt := &CopyAttempt{
		ID: "aaaa1111", SecretName: "km-r-tls", SourceName: "km-r-src", ServiceName: "km-r-src", TargetName: "km-r-dst",
		SourcePVCUID: w.Volume.PVC.UID, TargetPVCUID: w.Volume.TemporaryUID,
	}
	dstPod, err := (&nativeCopier{engine: e}).ensureHelpers(t.Context(), e.State, w, attempt)
	require.NoError(t, err)
	var srcPod corev1.Pod
	require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Namespace: w.Namespace, Name: attempt.SourceName}, &srcPod))
	require.Equal(t, "500m", srcPod.Spec.Containers[0].Resources.Requests.Cpu().String())
	require.Equal(t, "4Gi", dstPod.Spec.Containers[0].Resources.Limits.Memory().String())
	require.Equal(t, "100m", dstPod.Spec.Containers[0].Resources.Requests.Cpu().String())
}

func TestCapacityAndQuotaUseConfiguredServiceResources(t *testing.T) {
	e, w, _ := fixture(t)
	e.State.Options.HelperResources = &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3")}, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("4")}}
	e.State.Options.SourceResources = &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m")}}
	e.State.Options.TargetResources = &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1500m")}, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}}
	reserve, err := capacityReserve(e.State.Options)
	require.NoError(t, err)
	require.Equal(t, "3", reserve.Cpu().String())
	quota := corev1.ResourceQuota{ObjectMeta: metav1.ObjectMeta{Name: "cpu"}, Status: corev1.ResourceQuotaStatus{
		Hard: corev1.ResourceList{corev1.ResourceLimitsCPU: resource.MustParse("3")}, Used: corev1.ResourceList{corev1.ResourceLimitsCPU: resource.MustParse("0")},
	}}
	require.ErrorContains(t, e.namespaceCapacity(w.Namespace, []corev1.ResourceQuota{quota}, nil, nil, true), "limits.cpu")
	var source corev1.Node
	require.NoError(t, e.Client.Get(t.Context(), types.NamespacedName{Name: e.State.Source.Name}, &source))
	source.Status.Allocatable[corev1.ResourceCPU] = resource.MustParse("250m")
	require.NoError(t, e.Client.Status().Update(t.Context(), &source))
	require.ErrorContains(t, e.checkSourceCopyCapacity(t.Context(), nil, false), "源节点缺少")
}

func TestLimitRangeChecksEachServiceUsedInTheNamespace(t *testing.T) {
	e, w, _ := fixture(t)
	e.State.Options.SourceResources = &corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2")}}
	ranges := []corev1.LimitRange{{ObjectMeta: metav1.ObjectMeta{Name: "cpu"}, Spec: corev1.LimitRangeSpec{Limits: []corev1.LimitRangeItem{{Type: corev1.LimitTypeContainer, Max: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}}}}}
	require.ErrorContains(t, e.namespaceCapacity(w.Namespace, nil, ranges, nil, true), "source")
	require.NoError(t, e.namespaceCapacity("namespace-without-pvc", nil, ranges, nil, true))
}

func TestResourceSettingsAreSnapshottedAndPersisted(t *testing.T) {
	e, _ := instanceFixture(t)
	o := e.State.Options
	o.HelperResources = &corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("250m")}}
	s, err := e.Plan(t.Context(), o)
	require.NoError(t, err)
	o.HelperResources.Requests[corev1.ResourceCPU] = resource.MustParse("900m")
	require.Equal(t, "250m", s.Options.HelperResources.Requests.Cpu().String())
	require.Equal(t, "2Gi", s.Options.TargetResources.Limits.Memory().String())
	path := filepath.Join(t.TempDir(), "state.json")
	require.NoError(t, SaveState(path, s))
	loaded, err := LoadState(path)
	require.NoError(t, err)
	require.Equal(t, "250m", loaded.Options.HelperResources.Requests.Cpu().String())
	require.Equal(t, s.Options.SourceResources, loaded.Options.SourceResources)
	require.Equal(t, s.Options.TargetResources, loaded.Options.TargetResources)
	require.NoError(t, CheckExecutionState(loaded))
}
