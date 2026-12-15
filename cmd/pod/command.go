// Package pod defines the pod command group.
package pod

import (
	"github.com/spf13/cobra"

	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/cli/workload"
)

// New builds the pod commands.
func New() *cobra.Command {
	cmd := &cobra.Command{Use: "pod", Short: "Migrate a single workload Pod and its local-path PVCs to another node", Args: cobra.NoArgs, RunE: cli.Help}
	workload.AddActions(cmd)
	return cmd
}
