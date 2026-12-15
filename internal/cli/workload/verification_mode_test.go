package workload

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/kubeclient"
	"github.com/Kalen89/kube-migrate/internal/nodemigrate"
)

func TestVerificationModeConfigurationRespectsExplicitFlag(t *testing.T) {
	for _, tc := range []struct {
		name, config, flag, want string
	}{
		{"default", "", "", "auto"},
		{"config fast", "verificationMode: fast\n", "", "fast"},
		{"config strict", "verificationMode: strict\n", "", "strict"},
		{"flag overrides config", "verificationMode: fast\n", "strict", "strict"},
		{"config overrides default", "", "strict", "strict"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"node", "plan"})
			require.NoError(t, err)
			if tc.flag != "" {
				require.NoError(t, plan.Flags().Set("verification-mode", tc.flag))
			}
			value, err := plan.Flags().GetString("verification-mode")
			require.NoError(t, err)
			o := validPlanOptions()
			o.VerificationMode = value
			path := filepath.Join(t.TempDir(), "config.yaml")
			require.NoError(t, os.WriteFile(path, []byte(tc.config), 0o600))
			require.NoError(t, cli.ApplyPlanConfig(plan, &o, path))
			require.Equal(t, tc.want, o.VerificationMode)
			require.NoError(t, nodemigrate.ValidateOptions(o))
		})
	}
}

func TestVerificationModeRejectsUnknownValue(t *testing.T) {
	plan, _, err := testRoot(kubeclient.ConnectMigrationEngine).Find([]string{"node", "plan"})
	require.NoError(t, err)
	require.NoError(t, plan.Flags().Set("verification-mode", "thorough"))
	value, err := plan.Flags().GetString("verification-mode")
	require.NoError(t, err)
	o := validPlanOptions()
	o.VerificationMode = value
	require.ErrorContains(t, nodemigrate.ValidateOptions(o), "verification-mode")
}

func validPlanOptions() nodemigrate.Options {
	return nodemigrate.Options{Source: "old", Target: "new", StatePath: "/tmp/state.json", Kubeconfig: "/tmp/kubeconfig",
		MoverImage: "example.com/mover:verified", WaitTimeout: time.Minute, CopyTimeout: time.Minute}
}
