package workload

import (
	"bytes"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	"github.com/Kalen89/kube-migrate/internal/kubeclient"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

func testRoot(connect connector) *cobra.Command {
	root := &cobra.Command{Use: "kube-migrate", SilenceUsage: true, SilenceErrors: true}
	for _, name := range []string{"node", "pod"} {
		group := &cobra.Command{Use: name}
		addActions(group, connect)
		root.AddCommand(group)
	}
	return root
}

func TestStatusIsLocalAndRedactsSnapshots(t *testing.T) {
	path, state := resumeBandwidthFixture(t, "http://127.0.0.1:1")
	state.Options.Kubeconfig = "/not-an-existing-kubeconfig"
	state.Workloads[0].Instance.Pod.Spec.Containers = []corev1.Container{{
		Name: "api", Image: "api:1", Env: []corev1.EnvVar{{Name: "PASSWORD", Value: "private-value"}},
	}}
	require.NoError(t, nodemigrate.SaveState(path, state))
	var out bytes.Buffer
	cmd := testRoot(kubeclient.ConnectMigrationEngine)
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"node", "status", "--state", path, "--json"})
	require.NoError(t, cmd.Execute())
	require.Contains(t, out.String(), "old")
	require.NotContains(t, out.String(), "private-value")
	require.NotContains(t, out.String(), "PASSWORD")
}
