// Package node defines the node command group.
package node

import (
	"github.com/spf13/cobra"

	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/cli/workload"
)

// New builds the node commands.
func New() *cobra.Command {
	cmd := &cobra.Command{Use: "node", Short: "Migrate workload Pods and local-path PVCs between nodes", Args: cobra.NoArgs, RunE: cli.Help}
	workload.AddActions(cmd)
	return cmd
}
