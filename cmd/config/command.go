package config

import (
	"github.com/spf13/cobra"
	"sigs.k8s.io/yaml"

	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/config"
)

// New builds the config print defaults command.
func New() *cobra.Command {
	root := &cobra.Command{Use: "config", Short: "Manage migration configuration", Args: cobra.NoArgs, RunE: cli.Help}
	print := &cobra.Command{Use: "print", Short: "Print configuration", Args: cobra.NoArgs, RunE: cli.Help}
	print.AddCommand(&cobra.Command{
		Use: "defaults", Short: "Print static default configuration as YAML", Args: cobra.NoArgs,
		Example: "  kube-migrate config print defaults > migration.yaml",
		RunE: func(cmd *cobra.Command, _ []string) error {
			data, err := yaml.Marshal(config.Defaults())
			if err != nil {
				return err
			}
			_, err = cmd.OutOrStdout().Write(data)
			return err
		},
	})
	root.AddCommand(print)
	return root
}
