package nodemigrate

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestPrewarmReliesOnKubeletAndNeverUsesWorkloadEntryPoint(t *testing.T) {
	for _, tc := range []struct{ name, reason, message, wantError string }{
		{"pulled", "RunContainerError", "exec " + warmCommand + " not found", ""},
		{"cannot pull", "ErrImagePull", "registry refused", "ErrImagePull"},
		{"unexpected start", "", "", "意外运行"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, _, _ := fixture(t)
			e.Hosts = nil
			e.State.Workloads[0].Volumes = nil
			var target corev1.Node
			require.NoError(t, e.Client.Get(t.Context(), client.ObjectKey{Name: e.State.Target.Name}, &target))
			target.Status.Images = nil
			require.NoError(t, e.Client.Status().Update(t.Context(), &target))
			created := 0
			e.Client = interceptor.NewClient(e.Client.(client.WithWatch), interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
				p := obj.(*corev1.Pod)
				created++
				require.False(t, *p.Spec.AutomountServiceAccountToken)
				require.Empty(t, p.Spec.Volumes)
				require.Len(t, p.Spec.Containers, 1)
				container := p.Spec.Containers[0]
				require.Equal(t, []string{warmCommand}, container.Command)
				require.Equal(t, "db:v1", container.Image)
				p.UID = "warm-uid"
				p.Spec.NodeName = target.Name
				state := corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: tc.reason, Message: tc.message}}
				if tc.reason == "" {
					state = corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}
				}
				p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: container.Name, State: state}}
				return c.Create(ctx, p, opts...)
			}})
			err := e.warmImages(t.Context())
			require.Equal(t, 1, created)
			if tc.wantError != "" {
				require.ErrorContains(t, err, tc.wantError)
				return
			}
			require.NoError(t, err)
			var remaining corev1.PodList
			require.NoError(t, e.Client.List(t.Context(), &remaining, client.MatchingLabels{labelKey: e.State.ID}))
			require.Empty(t, remaining.Items)
		})
	}
}
