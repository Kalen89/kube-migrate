// Package images publishes bundled migration images without contacting Kubernetes.
package images

import (
	"context"
	"errors"
	"time"

	"github.com/spf13/cobra"

	"github.com/Kalen89/kube-migrate/internal/cli"
	"github.com/Kalen89/kube-migrate/internal/config"
	"github.com/Kalen89/kube-migrate/internal/toolassets"
)

func New() *cobra.Command {
	root := &cobra.Command{Use: "images", Short: "Manage the images embedded in a release binary", Args: cobra.NoArgs, RunE: cli.Help}
	var repo, configPath, username string
	var stdin bool
	push := &cobra.Command{
		Use: "push", Short: "Push bundled Linux AMD64 and ARM64 images to an existing HTTPS registry",
		Example: "  kube-migrate images push --config examples/offline.yaml",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			var reg config.Registry
			if configPath != "" {
				cfg, err := config.Read(configPath)
				if err != nil {
					return err
				}
				reg = cfg.Registry
			}
			target := reg.Repository
			if cmd.Flags().Changed("registry") {
				target = repo
			}
			if target == "" {
				return errors.New("请指定 --registry 或配置 registry.repository")
			}
			if (username != "") != stdin {
				return errors.New("--username 和 --password-stdin 必须一起提供")
			}
			tag, err := toolassets.RegistryTag(target, toolassets.DefaultHelperImage)
			if err != nil {
				return err
			}
			if !toolassets.Available() {
				return toolassets.ErrUnavailable
			}
			auth, err := reg.Authenticator(tag.Registry, configPath, username, cmd.InOrStdin())
			if err != nil {
				return err
			}
			ctx, cancel := context.WithTimeout(cmd.Context(), 10*time.Minute)
			defer cancel()
			if reg.InsecureSkipVerify {
				cmd.PrintErrf("警告：本次推送跳过 %s 的 HTTPS 证书校验，请确认网络可信。\n", tag.RegistryStr())
			}
			return toolassets.PushImages(ctx, target, auth, reg.InsecureSkipVerify, cmd.OutOrStdout())
		},
	}
	push.Flags().StringVar(&repo, "registry", "", "Destination registry host and optional project path")
	push.Flags().StringVar(&configPath, "config", "", "Read registry.repository and registry.auth from a migration configuration")
	push.Flags().StringVar(&username, "username", "", "Override the push account together with --password-stdin")
	push.Flags().BoolVar(&stdin, "password-stdin", false, "Read the registry password from standard input")
	root.AddCommand(push)
	return root
}
