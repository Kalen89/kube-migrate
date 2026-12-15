// Package cmd assembles the kube-migrate CLI.
package cmd

import (
	"github.com/spf13/cobra"

	"github.com/Kalen89/kube-migrate/cmd/config"
	"github.com/Kalen89/kube-migrate/cmd/images"
	"github.com/Kalen89/kube-migrate/cmd/node"
	"github.com/Kalen89/kube-migrate/cmd/pod"
	"github.com/Kalen89/kube-migrate/cmd/storage"
	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/cli/workload"
)

// New builds the command tree without connecting to a cluster.
func New(version string) *cobra.Command {
	root := &cobra.Command{
		Use: "kube-migrate", Version: version,
		Short: "Migrate selected workload Pods and PVCs; node retirement is managed by the user",
		RunE:  cli.Help,
		Args:  cobra.NoArgs, SilenceUsage: true, SilenceErrors: true,
	}
	root.AddCommand(node.New(), pod.New(), storage.New(), config.New(), images.New())
	return root
}

// ErrorReported identifies failures already printed by the progress reporter.
func ErrorReported(err error) bool { return workload.ErrorReported(err) }
